package symboluniverse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPostgresUniverseRefreshSerializesBeforeFetch(t *testing.T) {
	dsn := os.Getenv("FILLWIRE_EVENT_SCHEDULER_CI_DSN")
	if dsn == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer admin.Close(context.Background())
	name := fmt.Sprintf("universe_ci_%d", time.Now().UnixNano())
	db := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+db+" WITH (FORCE)")
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("could not parse CI Postgres connection")
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `
CREATE TABLE public.kr_symbol_universe (
  symbol text PRIMARY KEY,
  exchange text NOT NULL,
  name text NOT NULL,
  nxt_eligible boolean NOT NULL,
  is_active boolean NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
)`); err != nil {
		t.Fatal(err)
	}

	store := PGStore{Pool: pool}
	firstFetch := masterFetcher(t, krFiles())
	rows, err := Snapshot(ctx, KR, firstFetch, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := snapshotDigest(KR, rows)
	if err != nil {
		t.Fatal(err)
	}
	slot := time.Date(2026, 12, 22, 7, 10, 0, 0, kst.Zone)
	ctx = eventscheduler.WithScheduledSlot(ctx, slot)
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var release sync.Once
	unblock := func() { release.Do(func() { close(releaseFirst) }) }
	first := Source{Market: KR, Store: store, Fetch: firstFetch, ApprovedSlot: slot, ApprovedDigest: digest}
	first.SaveApproval = func(ctx context.Context, _ string, _ json.RawMessage, _ time.Time) error {
		close(firstStarted)
		select {
		case <-releaseFirst:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	finished := make(chan struct{})
	var firstErr error
	defer func() {
		unblock()
		<-finished
	}()
	go func() {
		defer close(finished)
		_, _, firstErr = first.Poll(ctx, nil)
	}()
	select {
	case <-firstStarted:
	case <-finished:
		t.Fatalf("first refresh never prepared a snapshot: %v", firstErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	files := krFiles()
	files["kospi_code.mst.zip"] = krLine("005930", "later", 227)
	laterFetch := masterFetcher(t, files)
	fetches := 0
	later := Source{Market: KR, Store: store, Fetch: func(ctx context.Context, file, url string) ([]byte, error) {
		fetches++
		return laterFetch(ctx, file, url)
	}}
	_, _, busyErr := later.Poll(ctx, nil)
	code, ok := busyErr.(interface{ Code() string })
	if !ok || code.Code() != "universe_refresh_busy" || fetches != 0 {
		t.Fatalf("overlapping refresh fetched %d times, error %v", fetches, busyErr)
	}
	unblock()
	<-finished
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	t.Run("late checkpoint after committed refresh", func(t *testing.T) {
		var applied bool
		err := pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM public.kr_symbol_universe WHERE symbol='005930' AND is_active)").Scan(&applied)
		if err != nil || !applied {
			t.Fatalf("first refresh did not commit: applied=%v err=%v", applied, err)
		}

		migration, err := os.ReadFile("../eventscheduler/migrations/20261221000100_event_scheduler.sql")
		if err != nil {
			t.Fatal(err)
		}
		up, _, _ := strings.Cut(string(migration), "-- +goose Down")
		if _, err := pool.Exec(ctx, up); err != nil {
			t.Fatal(err)
		}
		checkpointURL, err := url.Parse(dsn)
		if err != nil {
			t.Fatal("could not parse CI Postgres URL")
		}
		checkpointURL.Path = "/" + name
		checkpoints, err := eventscheduler.OpenCheckpointStore(ctx, checkpointURL.String())
		if err != nil {
			t.Fatal(err)
		}
		defer checkpoints.Close()

		failed := Source{Market: KR, Store: store, Fetch: func(context.Context, string, string) ([]byte, error) {
			return nil, errors.New("provider unavailable")
		}}
		if _, _, err := failed.Poll(ctx, nil); err == nil {
			t.Fatal("second refresh unexpectedly succeeded")
		}
		const source = "kr_symbol_universe"
		newerAt := slot.Add(time.Minute)
		failureCursor := json.RawMessage(`{"attempts":2}`)
		if written, err := checkpoints.SaveDaily(ctx, source, failureCursor, newerAt, "universe_snapshot"); err != nil || !written {
			t.Fatalf("newer failure: written=%v err=%v", written, err)
		}
		if written, err := checkpoints.SaveDaily(ctx, source, json.RawMessage(`{"completed":true}`), slot, ""); err != nil || written {
			t.Fatalf("late success: written=%v err=%v", written, err)
		}
		cp, err := checkpoints.Load(ctx, source)
		var cursor struct {
			Attempts int `json:"attempts"`
		}
		decodeErr := json.Unmarshal(cp.Cursor, &cursor)
		if err != nil || decodeErr != nil || cursor.Attempts != 2 || cp.LastError != "universe_snapshot" ||
			cp.ConsecutiveFailures != 1 || cp.LastAttemptAt == nil || !cp.LastAttemptAt.Equal(newerAt) ||
			cp.LastSuccessAt == nil || !cp.LastSuccessAt.Equal(slot) {
			t.Fatalf("checkpoint=%+v loadErr=%v decodeErr=%v", cp, err, decodeErr)
		}
	})
	if _, _, err := later.Poll(ctx, nil); err != nil || fetches != len(files) {
		t.Fatalf("next refresh fetched %d times, error %v", fetches, err)
	}
	var storedName string
	if err := pool.QueryRow(ctx, "SELECT name FROM public.kr_symbol_universe WHERE symbol='005930'").Scan(&storedName); err != nil || storedName != "later" {
		t.Fatalf("universe name %q, error %v", storedName, err)
	}
}
