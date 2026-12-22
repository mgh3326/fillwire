package eventscheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func jsonbEqual(t *testing.T, ctx context.Context, conn *pgx.Conn, a, b []byte) bool {
	t.Helper()
	var equal bool
	if err := conn.QueryRow(ctx, `SELECT $1::jsonb = $2::jsonb`, string(a), string(b)).Scan(&equal); err != nil {
		t.Fatal(err)
	}
	return equal
}

func checkpointMigration(t *testing.T) (up, down string) {
	t.Helper()
	raw, err := os.ReadFile("migrations/20261221000100_event_scheduler.sql")
	if err != nil {
		t.Fatal(err)
	}
	const marker = "-- +goose Down"
	parts := splitMarker(string(raw), marker)
	if len(parts) != 2 {
		t.Fatal("migration missing goose Down marker")
	}
	up = parts[0]
	down = parts[1]
	return up, down
}

func splitMarker(text, marker string) []string {
	idx := 0
	for {
		pos := indexOf(text[idx:], marker)
		if pos < 0 {
			return []string{text}
		}
		pos += idx
		return []string{text[:pos], text[pos+len(marker):]}
	}
}

func indexOf(haystack, needle string) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return i
		}
	}
	return -1
}

func scratchDSN(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("FILLWIRE_EVENT_SCHEDULER_CI_DSN must be a postgres:// URL")
	}
	q := u.Query()
	q.Del("dbname")
	q.Del("database")
	u.RawQuery = q.Encode()
	u.Path = "/" + database
	return u.String()
}

// TestCheckpointStoreAgainstPostgres runs only in the CI job's throwaway
// PostgreSQL service (FILLWIRE_EVENT_SCHEDULER_CI_DSN).
func TestCheckpointStoreAgainstPostgres(t *testing.T) {
	adminDSN := os.Getenv("FILLWIRE_EVENT_SCHEDULER_CI_DSN")
	if adminDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer admin.Close(ctx)
	database := fmt.Sprintf("event_scheduler_ci_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)")
	scratchDSN := scratchDSN(t, adminDSN, database)
	scratch, err := pgx.Connect(ctx, scratchDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer scratch.Close(ctx)
	up, down := checkpointMigration(t)
	if _, err := scratch.Exec(ctx, up); err != nil {
		t.Fatalf("up migration: %v", err)
	}
	if _, err := scratch.Exec(ctx, down); err != nil {
		t.Fatalf("down migration: %v", err)
	}
	if _, err := scratch.Exec(ctx, up); err != nil {
		t.Fatalf("second up migration: %v", err)
	}

	store, err := OpenCheckpointStore(ctx, scratchDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	t.Run("exclusive cycle across pools", func(t *testing.T) {
		other, err := OpenCheckpointStore(ctx, scratchDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer other.Close()
		const source = "exclusive_lease"
		firstCtx, releaseFirst, err := store.AcquireCycle(ctx, source)
		if err != nil || releaseFirst == nil {
			t.Fatalf("first lease failed: %v", err)
		}
		defer func() {
			if releaseFirst != nil {
				releaseFirst()
			}
		}()
		if err := store.SaveBaseline(firstCtx, source, json.RawMessage(`{"head":1}`)); err != nil {
			t.Fatal(err)
		}
		if _, release, err := other.AcquireCycle(ctx, source); err != nil || release != nil {
			if release != nil {
				release()
			}
			t.Fatalf("overlapping lease: %v", err)
		}

		writerKey := "public.market_events/" + source
		_, releaseWriter, err := AcquireCycleSession(ctx, store.Pool(), writerKey)
		if err != nil || releaseWriter == nil {
			t.Fatalf("writer lease failed: %v", err)
		}
		defer func() {
			if releaseWriter != nil {
				releaseWriter()
			}
		}()

		// Losing the pinned session must not let the stale cycle save on a new one.
		conn := firstCtx.Value(cycleConnKey{store}).(*pgxpool.Conn)
		if err := conn.Conn().Close(ctx); err != nil {
			t.Fatal(err)
		}
		if err := store.SaveSuccess(firstCtx, source, json.RawMessage(`{"head":99}`), time.Now()); err == nil {
			t.Fatal("stale lease saved checkpoint")
		}
		releaseFirst()
		releaseFirst = nil

		replacementCtx, cancelReplacement := context.WithTimeout(ctx, 5*time.Second)
		defer cancelReplacement()
		nextCtx, release, err := acquireReplacementCycle(replacementCtx, source, other.AcquireCycle)
		if err != nil || release == nil {
			t.Fatalf("replacement lease failed: %v", err)
		}
		defer release()
		if _, release, err := AcquireCycleSession(nextCtx, other.Pool(), writerKey); err != nil || release != nil {
			if release != nil {
				release()
			}
			t.Fatalf("replacement acquired a live writer lease: %v", err)
		}
		releaseWriter()
		releaseWriter = nil
		_, releaseNextWriter, err := AcquireCycleSession(nextCtx, other.Pool(), writerKey)
		if err != nil || releaseNextWriter == nil {
			t.Fatalf("replacement writer lease failed: %v", err)
		}
		defer releaseNextWriter()

		cp, err := other.Load(nextCtx, source)
		if err != nil || !jsonbEqual(t, ctx, scratch, cp.Cursor, []byte(`{"head":1}`)) {
			t.Fatalf("replacement checkpoint=%s err=%v", cp.Cursor, err)
		}
	})

	cp, err := store.Load(ctx, "crypto_notices")
	if err != nil {
		t.Fatal(err)
	}
	if !jsonbEqual(t, ctx, scratch, cp.Cursor, []byte(`{}`)) || cp.ConsecutiveFailures != 0 || cp.LastError != "" || cp.LastAttemptAt != nil || cp.LastSuccessAt != nil {
		t.Fatalf("empty checkpoint %+v", cp)
	}
	first := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	cursor := json.RawMessage(`{"upbit_notice":{"newest_source_event_id":"88001"}}`)
	if err := store.SaveSuccess(ctx, "crypto_notices", cursor, first); err != nil {
		t.Fatal(err)
	}
	cp, err = store.Load(ctx, "crypto_notices")
	if err != nil {
		t.Fatal(err)
	}
	if !jsonbEqual(t, ctx, scratch, cp.Cursor, cursor) || cp.ConsecutiveFailures != 0 || cp.LastError != "" ||
		cp.LastAttemptAt == nil || !cp.LastAttemptAt.Equal(first) || cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(first) {
		t.Fatalf("saved success %+v", cp)
	}
	second := first.Add(time.Minute)
	if err := store.SaveFailure(ctx, "crypto_notices", cp.Cursor, second, "http_5xx"); err != nil {
		t.Fatal(err)
	}
	cp, err = store.Load(ctx, "crypto_notices")
	if err != nil {
		t.Fatal(err)
	}
	if !jsonbEqual(t, ctx, scratch, cp.Cursor, cursor) || cp.ConsecutiveFailures != 1 || cp.LastError != "http_5xx" ||
		!cp.LastAttemptAt.Equal(second) || !cp.LastSuccessAt.Equal(first) {
		t.Fatalf("saved failure %+v", cp)
	}
	if err := store.SaveFailure(ctx, "crypto_notices", json.RawMessage(`{"x":1}`), second.Add(time.Minute), "timeout"); err != nil {
		t.Fatal(err)
	}
	cp, err = store.Load(ctx, "crypto_notices")
	if err != nil {
		t.Fatal(err)
	}
	if !jsonbEqual(t, ctx, scratch, cp.Cursor, []byte(`{"x":1}`)) {
		t.Fatalf("replacement failure cursor %s", cp.Cursor)
	}
	if cp.ConsecutiveFailures != 2 {
		t.Fatalf("failure count %d", cp.ConsecutiveFailures)
	}
	if err := store.SaveFailure(ctx, "crypto_notices", json.RawMessage(`not-json`), second, "bad"); err == nil {
		t.Fatal("invalid cursor accepted")
	}
	numericCursor := json.RawMessage(`{"n":9007199254740993}`)
	if err := store.SaveSuccess(ctx, "crypto_notices", numericCursor, second.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	cp, err = store.Load(ctx, "crypto_notices")
	if err != nil {
		t.Fatal(err)
	}
	if !jsonbEqual(t, ctx, scratch, cp.Cursor, numericCursor) || !strings.Contains(string(cp.Cursor), "9007199254740993") {
		t.Fatalf("numeric cursor lost precision: %s", cp.Cursor)
	}
	if cp.ConsecutiveFailures != 0 || cp.LastError != "" {
		t.Fatalf("success did not clear failure %+v", cp)
	}

	t.Run("daily checkpoint ordering", func(t *testing.T) {
		lateSuccess := first.Add(second.Sub(first) / 2)
		const source = "upbit_symbol_universe"
		oldCursor := json.RawMessage(`{"slot":"2026-12-20T21:15:00Z"}`)
		newCursor := json.RawMessage(`{"slot":"2026-12-21T21:15:00Z"}`)
		for _, step := range []struct {
			at          time.Time
			cursor      json.RawMessage
			code        string
			written     bool
			wantAttempt time.Time
			wantSuccess time.Time
			wantError   string
			failures    int
		}{
			{first, oldCursor, "", true, first, first, "", 0},
			{second, newCursor, "timeout", true, second, first, "timeout", 1},
			{lateSuccess, oldCursor, "", false, second, lateSuccess, "timeout", 1},
			{lateSuccess, oldCursor, "", false, second, lateSuccess, "timeout", 1},
			{first, oldCursor, "", false, second, lateSuccess, "timeout", 1},
			{first, oldCursor, "late_error", false, second, lateSuccess, "timeout", 1},
			{second, newCursor, "timeout", true, second, lateSuccess, "timeout", 1},
			{second.Add(time.Minute), newCursor, "", true, second.Add(time.Minute), second.Add(time.Minute), "", 0},
			{second, oldCursor, "late_error", false, second.Add(time.Minute), second.Add(time.Minute), "", 0},
		} {
			written, err := store.SaveDaily(ctx, source, step.cursor, step.at, step.code)
			if err != nil || written != step.written {
				t.Fatalf("SaveDaily(%s, %q) = %v, %v, want %v", step.at, step.code, written, err, step.written)
			}
			cp, err := store.Load(ctx, source)
			wantCursor := newCursor
			if step.wantAttempt.Equal(first) {
				wantCursor = oldCursor
			}
			if err != nil || cp.LastAttemptAt == nil || !cp.LastAttemptAt.Equal(step.wantAttempt) ||
				cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(step.wantSuccess) ||
				cp.LastError != step.wantError || cp.ConsecutiveFailures != step.failures ||
				!jsonbEqual(t, ctx, scratch, cp.Cursor, wantCursor) {
				t.Fatalf("SaveDaily(%s, %q) checkpoint %+v, err=%v", step.at, step.code, cp, err)
			}
		}
	})

	t.Run("approval record preserves first authorization", func(t *testing.T) {
		key := "upbit_symbol_universe:approval:2026-12-20T21:15:00Z:abc"
		authorization := json.RawMessage(`{"approved_slot":"2026-12-20T21:15:00Z","approved_snapshot_sha256":"abc"}`)
		if err := store.RecordApproval(ctx, key, authorization, first); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordApproval(ctx, key, authorization, second); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordApproval(ctx, key, json.RawMessage(`{"different":true}`), second); err == nil {
			t.Fatal("conflicting approval record accepted")
		}
		cp, err := store.Load(ctx, key)
		if err != nil || cp.LastAttemptAt == nil || !cp.LastAttemptAt.Equal(first) ||
			cp.LastSuccessAt != nil || !jsonbEqual(t, ctx, scratch, cp.Cursor, authorization) {
			t.Fatalf("approval checkpoint %+v, err=%v", cp, err)
		}
	})
}

func TestApplyCheckpointMigrationAgainstPostgres(t *testing.T) {
	adminDSN := os.Getenv("FILLWIRE_EVENT_SCHEDULER_CI_DSN")
	if adminDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer admin.Close(ctx)
	database := fmt.Sprintf("event_scheduler_migrate_ci_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)")
	dsn := scratchDSN(t, adminDSN, database)

	if changed, err := ApplyCheckpointMigration(ctx, dsn); err != nil || !changed {
		t.Fatalf("first migration changed=%v err=%v", changed, err)
	}
	if changed, err := ApplyCheckpointMigration(ctx, dsn); err != nil || changed {
		t.Fatalf("second migration changed=%v err=%v", changed, err)
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("could not connect to migration fixture")
	}
	defer conn.Close(ctx)
	var checkpointTable, versionTable, publicVersionTable bool
	if err := conn.QueryRow(ctx, `SELECT
		to_regclass('fillwire_scheduler.checkpoints') IS NOT NULL,
		to_regclass('fillwire_scheduler.event_scheduler_schema_version') IS NOT NULL,
		to_regclass('public.event_scheduler_schema_version') IS NOT NULL`).Scan(&checkpointTable, &versionTable, &publicVersionTable); err != nil {
		t.Fatal(err)
	}
	if !checkpointTable || !versionTable || publicVersionTable {
		t.Fatalf("checkpoint=%v schema_version=%v public_version=%v", checkpointTable, versionTable, publicVersionTable)
	}
}

func TestApplyCheckpointMigrationWithPrecreatedSchemaAgainstPostgres(t *testing.T) {
	adminDSN := os.Getenv("FILLWIRE_EVENT_SCHEDULER_CI_DSN")
	if adminDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer admin.Close(ctx)
	database := fmt.Sprintf("event_scheduler_owned_ci_%d", time.Now().UnixNano())
	role := fmt.Sprintf("event_scheduler_owner_%d", time.Now().UnixNano())
	quotedRole := pgx.Identifier{role}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE ROLE "+quotedRole+" LOGIN PASSWORD 'fixture-only-password'"); err != nil {
		t.Fatal("could not create migration fixture role")
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()); err != nil {
		admin.Exec(context.Background(), "DROP ROLE "+quotedRole)
		t.Fatal("could not create migration fixture database")
	}
	defer func() {
		admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{database}.Sanitize()+" WITH (FORCE)")
		admin.Exec(context.Background(), "DROP ROLE IF EXISTS "+quotedRole)
	}()
	adminDB, err := pgx.Connect(ctx, scratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal("could not connect to migration fixture database")
	}
	if _, err := adminDB.Exec(ctx, "CREATE SCHEMA fillwire_scheduler AUTHORIZATION "+quotedRole); err != nil {
		adminDB.Close(ctx)
		t.Fatal("could not pre-provision checkpoint schema")
	}
	adminDB.Close(ctx)
	roleURL, err := url.Parse(scratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal("parse migration fixture DSN")
	}
	roleURL.User = url.UserPassword(role, "fixture-only-password")
	dsn := roleURL.String()
	if changed, err := ApplyCheckpointMigration(ctx, dsn); err != nil || !changed {
		t.Fatalf("first migration changed=%v err=%v", changed, err)
	}
	if changed, err := ApplyCheckpointMigration(ctx, dsn); err != nil || changed {
		t.Fatalf("second migration changed=%v err=%v", changed, err)
	}
}

func acquireReplacementCycle(ctx context.Context, source string, acquire func(context.Context, string) (context.Context, func(), error)) (context.Context, func(), error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		leasedCtx, release, err := acquire(ctx, source)
		if err != nil || release != nil {
			return leasedCtx, release, err
		}
		select {
		case <-ctx.Done():
			return ctx, nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func TestReplacementLeaseWaitsForSessionTeardown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	calls := 0
	_, release, err := acquireReplacementCycle(ctx, "exclusive", func(ctx context.Context, _ string) (context.Context, func(), error) {
		calls++
		if calls == 1 {
			return ctx, nil, nil
		}
		return ctx, func() {}, nil
	})
	if err != nil || release == nil || calls != 2 {
		t.Fatalf("attempts=%d release=%v err=%v", calls, release != nil, err)
	}
	release()
}
